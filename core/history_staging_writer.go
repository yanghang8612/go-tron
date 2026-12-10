package core

import (
	"unsafe"

	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func historyStagingMaybeAddKeyParts(hasher *rawdb.HistoryStagingBlockHasher, first, second, value []byte) error {
	total := len(first) + len(second)
	var stack [64]byte
	var key []byte
	if total <= len(stack) {
		key = stack[:total]
	} else {
		key = make([]byte, total)
	}
	copy(key, first)
	copy(key[len(first):], second)
	_, err := hasher.MaybeAdd(key, value)
	return err
}

func historyStagingMaybeAddStringKey(hasher *rawdb.HistoryStagingBlockHasher, key string, value []byte) error {
	var keyBytes []byte
	if len(key) != 0 {
		keyBytes = unsafe.Slice(unsafe.StringData(key), len(key))
	}
	_, err := hasher.MaybeAdd(keyBytes, value)
	return err
}

// historyStagingRecordingWriter observes the exact changeset bytes as the
// canonical publisher writes them. Embedding Buffer preserves its atomic
// shared-chunk capability while every promoted write fast path is intercepted
// so no changeset write can bypass the staging hasher. The receipt is written
// to the same block layer after FlushFinal, without a second storage read.
type historyStagingRecordingWriter struct {
	*blockbuffer.Buffer
	hasher *rawdb.HistoryStagingBlockHasher
}

func (w *historyStagingRecordingWriter) Put(key, value []byte) error {
	if _, err := w.hasher.MaybeAdd(key, value); err != nil {
		return err
	}
	return w.Buffer.Put(key, value)
}

func (w *historyStagingRecordingWriter) PutOwnedValue(key, value []byte) error {
	if _, err := w.hasher.MaybeAdd(key, value); err != nil {
		return err
	}
	return w.Buffer.PutOwnedValue(key, value)
}

func (w *historyStagingRecordingWriter) PutStringOwnedValue(key string, value []byte) error {
	if err := historyStagingMaybeAddStringKey(w.hasher, key, value); err != nil {
		return err
	}
	return w.Buffer.PutStringOwnedValue(key, value)
}

func (w *historyStagingRecordingWriter) PutKeyParts(first, second, value []byte) error {
	if err := historyStagingMaybeAddKeyParts(w.hasher, first, second, value); err != nil {
		return err
	}
	return w.Buffer.PutKeyParts(first, second, value)
}

func (w *historyStagingRecordingWriter) PutKeyPartsOwnedValue(first, second, value []byte) error {
	if err := historyStagingMaybeAddKeyParts(w.hasher, first, second, value); err != nil {
		return err
	}
	return w.Buffer.PutKeyPartsOwnedValue(first, second, value)
}

func (w *historyStagingRecordingWriter) PutKeyPartsStringOwnedValue(first []byte, second string, value []byte) error {
	var secBytes []byte
	if len(second) != 0 {
		secBytes = unsafe.Slice(unsafe.StringData(second), len(second))
	}
	if err := historyStagingMaybeAddKeyParts(w.hasher, first, secBytes, value); err != nil {
		return err
	}
	return w.Buffer.PutKeyPartsStringOwnedValue(first, second, value)
}

type asyncCommitHistoryLayerWriter struct {
	*blockbuffer.LayerView
	buffer *blockbuffer.Buffer
	layer  blockbuffer.InflightHandle
}

func (w *asyncCommitHistoryLayerWriter) StateHistoryChunkWritesAtomic() bool {
	return w.buffer.StateHistoryChunkWritesAtomicForLayer(w.layer)
}

type historyStagingLayerWriter struct {
	*asyncCommitHistoryLayerWriter
	hasher *rawdb.HistoryStagingBlockHasher
}

func (w *historyStagingLayerWriter) Put(key, value []byte) error {
	if _, err := w.hasher.MaybeAdd(key, value); err != nil {
		return err
	}
	return w.LayerView.Put(key, value)
}

func (w *historyStagingLayerWriter) PutOwnedValue(key, value []byte) error {
	if _, err := w.hasher.MaybeAdd(key, value); err != nil {
		return err
	}
	return w.LayerView.PutOwnedValue(key, value)
}

func (w *historyStagingLayerWriter) PutStringOwnedValue(key string, value []byte) error {
	if err := historyStagingMaybeAddStringKey(w.hasher, key, value); err != nil {
		return err
	}
	return w.LayerView.PutStringOwnedValue(key, value)
}

func (w *historyStagingLayerWriter) PutKeyParts(first, second, value []byte) error {
	if err := historyStagingMaybeAddKeyParts(w.hasher, first, second, value); err != nil {
		return err
	}
	return w.LayerView.PutKeyParts(first, second, value)
}

func (w *historyStagingLayerWriter) PutKeyPartsOwnedValue(first, second, value []byte) error {
	if err := historyStagingMaybeAddKeyParts(w.hasher, first, second, value); err != nil {
		return err
	}
	return w.LayerView.PutKeyPartsOwnedValue(first, second, value)
}

func (w *historyStagingLayerWriter) PutKeyPartsStringOwnedValue(first []byte, second string, value []byte) error {
	var secBytes []byte
	if len(second) != 0 {
		secBytes = unsafe.Slice(unsafe.StringData(second), len(second))
	}
	if err := historyStagingMaybeAddKeyParts(w.hasher, first, secBytes, value); err != nil {
		return err
	}
	return w.LayerView.PutKeyPartsStringOwnedValue(first, second, value)
}
