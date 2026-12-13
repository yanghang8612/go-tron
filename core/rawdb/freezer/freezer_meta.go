// Copyright 2022 The go-ethereum Authors
// Copyright 2026 The go-tron Authors
//
// Vendored from go-ethereum/core/rawdb/freezer_meta.go and adapted for
// gtron's package layout. Material changes from upstream:
//   - package rename (rawdb -> freezer)
//   - logger swap (geth log -> gtron's common/log facade)
//   - decodeV2: upstream's broken `log.Error("Invalid flushOffset %d in
//     freezer metadata", o.Offset, "file", file.Name())` (a format-string
//     call passed key/value pairs as positional args) is converted to a
//     structured `gtronlog.Error(...)` with explicit `offset` and `file`
//     fields. The message no longer contains a stray `%d` verb.
//
// SPDX-License-Identifier: LGPL-3.0-or-later

package freezer

import (
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/ethereum/go-ethereum/rlp"
)

const (
	freezerTableV1 = 1              // Initial version of metadata struct
	freezerTableV2 = 2              // Add field: 'flushOffset'
	freezerVersion = freezerTableV2 // The current used version

	// Crash-atomic metadata temporary files use an unambiguous gtron-owned
	// infix + digits-only random token + ".tmp" suffix so orphan cleanup can
	// never collide with legitimate table files (.ridx/.cidx/.meta/.rdat/.cdat)
	// or unrelated dotfiles in the ancient directory.
	freezerMetaTempInfix  = ".meta.gtron-tmp-"
	freezerMetaTempSuffix = ".tmp"
)

var (
	freezerMetaWriteHook func(file *os.File, tail uint64, offset int64, sync bool) error
	freezerMetaSyncHook  func(file *os.File) error
	freezerMetaSyncTmp   = func(f *os.File) error { return f.Sync() }
	freezerMetaSyncDir   = syncDir
	// freezerMetaFaultHook, when non-nil in tests, injects faults at distinct
	// stages of crash-atomic metadata replacement ("after_partial_write",
	// "after_tmp_sync", "before_reopen", "before_dir_sync").
	freezerMetaFaultHook func(stage, metaPath, tmpPath string, tmpFile *os.File) error
)

// freezerTableMeta is a collection of additional properties that describe the
// freezer table. These properties are designed with error resilience, allowing
// them to be automatically corrected after an error occurs without significantly
// impacting overall correctness.
type freezerTableMeta struct {
	file     *os.File // file handler of metadata
	readonly bool     // when true, refuse all metadata mutations and temp-file writes
	version  uint16   // version descriptor of the freezer table

	// virtualTail represents the number of items marked as deleted. It is
	// calculated as the sum of items removed from the table and the items
	// hidden within the table, and should never be less than the "actual
	// tail".
	//
	// If lost due to a crash or other reasons, it will be reset to the number
	// of items deleted from the table, causing the previously hidden items
	// to become visible, which is an acceptable consequence.
	virtualTail uint64

	// flushOffset represents the offset in the index file up to which the index
	// items along with the corresponding data items in data files has been flushed
	// (fsync'd) to disk. Beyond this offset, data integrity is not guaranteed,
	// the extra index items along with the associated data items should be removed
	// during the startup.
	//
	// The principle is that all data items above the flush offset are considered
	// volatile and should be recoverable if they are discarded after the unclean
	// shutdown. If data integrity is required, manually force a sync of the
	// freezer before proceeding with further operations (e.g. do freezer.Sync()
	// first and then write data to key value store in some circumstances).
	//
	// The offset could be moved forward by applying sync operation, or be moved
	// backward in cases of head/tail truncation, etc.
	flushOffset             int64
	flushOffsetDirty        bool // set whenever flushOffset persistence fails so preflight retries doSync
	flushOffsetRenamedDirty bool // set only when atomic rename replaced <tableName>.meta before sync/reopen failed
}

// decodeV1 attempts to decode the metadata structure in v1 format. If fails or
// the result is incompatible, nil is returned.
func decodeV1(file *os.File) *freezerTableMeta {
	_, err := file.Seek(0, io.SeekStart)
	if err != nil {
		return nil
	}
	type obj struct {
		Version uint16
		Tail    uint64
	}
	var o obj
	if err := rlp.Decode(file, &o); err != nil {
		return nil
	}
	if o.Version != freezerTableV1 {
		return nil
	}
	return &freezerTableMeta{
		file:        file,
		version:     o.Version,
		virtualTail: o.Tail,
	}
}

// decodeV2 attempts to decode the metadata structure in v2 format. If fails or
// the result is incompatible, nil is returned.
func decodeV2(file *os.File) *freezerTableMeta {
	_, err := file.Seek(0, io.SeekStart)
	if err != nil {
		return nil
	}
	type obj struct {
		Version uint16
		Tail    uint64
		Offset  uint64
	}
	var o obj
	if err := rlp.Decode(file, &o); err != nil {
		return nil
	}
	if o.Version != freezerTableV2 {
		return nil
	}
	if o.Offset > math.MaxInt64 {
		freezerLog.Error("Invalid flushOffset in metadata", "offset", o.Offset, "file", file.Name())
		return nil
	}
	return &freezerTableMeta{
		file:        file,
		version:     freezerTableV2,
		virtualTail: o.Tail,
		flushOffset: int64(o.Offset),
	}
}

// decodeMetaBytes decodes freezer table metadata from raw bytes without
// touching any open file descriptor's seek cursor.
func decodeMetaBytes(data []byte) (version uint16, virtualTail uint64, flushOffset int64, ok bool) {
	if len(data) == 0 {
		return 0, 0, 0, false
	}
	type v2Obj struct {
		Version uint16
		Tail    uint64
		Offset  uint64
	}
	var o2 v2Obj
	if err := rlp.Decode(bytes.NewReader(data), &o2); err == nil && o2.Version == freezerTableV2 && o2.Offset <= math.MaxInt64 {
		return o2.Version, o2.Tail, int64(o2.Offset), true
	}
	type v1Obj struct {
		Version uint16
		Tail    uint64
	}
	var o1 v1Obj
	if err := rlp.Decode(bytes.NewReader(data), &o1); err == nil && o1.Version == freezerTableV1 {
		return o1.Version, o1.Tail, 0, true
	}
	return 0, 0, 0, false
}

// newMetadata initializes the metadata object, either by loading it from the file
// or by constructing a new one from scratch. In read-only mode, uninitialized
// zero-byte metadata is rejected without writing to disk.
func newMetadata(file *os.File, readonly bool) (*freezerTableMeta, error) {
	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() == 0 {
		if readonly {
			return nil, errReadOnly
		}
		m := &freezerTableMeta{
			file:        file,
			readonly:    false,
			version:     freezerTableV2,
			virtualTail: 0,
			flushOffset: 0,
		}
		if _, err := m.writeValues(0, 0, true); err != nil {
			// If writeValues already swapped m.file to a newly reopened
			// descriptor before failing post-rename sync, close it here so the
			// caller (which only holds the original stale file pointer) does
			// not leak the replacement descriptor.
			if m.file != nil && m.file != file {
				_ = m.file.Close()
			}
			return nil, err
		}
		return m, nil
	}
	if m := decodeV2(file); m != nil {
		m.readonly = readonly
		return m, nil
	}
	if m := decodeV1(file); m != nil {
		m.readonly = readonly
		return m, nil // legacy metadata
	}
	return nil, errors.New("failed to decode metadata")
}

// setVirtualTail sets the virtual tail and flushes the metadata if sync is true.
// Cached state advances only after persistence succeeds so a failed write/sync
// never poisons subsequent durability checks.
func (m *freezerTableMeta) setVirtualTail(tail uint64, sync bool) error {
	if _, err := m.writeValues(tail, m.flushOffset, sync); err != nil {
		return err
	}
	m.version = freezerVersion
	m.virtualTail = tail
	return nil
}

// setFlushOffset sets the flush offset and flushes the metadata if sync is true.
// Cached state advances and dirty flags clear only after persistence
// (including fsync when sync is true) succeeds. flushOffsetRenamedDirty is set
// only if atomic os.Rename actually replaced <tableName>.meta on disk before a
// subsequent reopen or sync error.
func (m *freezerTableMeta) setFlushOffset(offset int64, sync bool) error {
	m.flushOffsetDirty = true
	renamed, err := m.writeValues(m.virtualTail, offset, sync)
	if err != nil {
		if renamed {
			m.flushOffsetRenamedDirty = true
		}
		return err
	}
	m.version = freezerVersion
	m.flushOffset = offset
	m.flushOffsetDirty = false
	m.flushOffsetRenamedDirty = false
	return nil
}

// isRecognizedPermanentV1TableFile reports whether fileName is a permanent V1
// index, metadata, or data-shard file for any freezer table.
func isRecognizedPermanentV1TableFile(fileName string) bool {
	if strings.HasSuffix(fileName, ".cidx") || strings.HasSuffix(fileName, ".ridx") || strings.HasSuffix(fileName, ".meta") {
		return true
	}
	_, _, isShard := parseV1TableShardName(fileName)
	return isShard
}

// isOwnedOrphanMetaTemp reports whether fileName matches the exact temp file
// naming convention created by writeValues for tableName:
//
//	"." + tableName + ".meta.gtron-tmp-<digits>.tmp"
//
// Recognized permanent table files and non-digit suffixes are never matched.
func isOwnedOrphanMetaTemp(fileName, tableName string) bool {
	if isRecognizedPermanentV1TableFile(fileName) {
		return false
	}
	prefix := "." + tableName + freezerMetaTempInfix
	if !strings.HasPrefix(fileName, prefix) || !strings.HasSuffix(fileName, freezerMetaTempSuffix) {
		return false
	}
	if len(fileName) <= len(prefix)+len(freezerMetaTempSuffix) {
		return false
	}
	token := fileName[len(prefix) : len(fileName)-len(freezerMetaTempSuffix)]
	for i := 0; i < len(token); i++ {
		if token[i] < '0' || token[i] > '9' {
			return false
		}
	}
	return true
}

// cleanupOrphanMetaTemps removes leftover crash-atomic metadata temporary
// files (".<name>.meta.gtron-tmp-<digits>.tmp") for a table during writable
// startup while excluding all recognized permanent table files.
func cleanupOrphanMetaTemps(dir, tableName string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if isOwnedOrphanMetaTemp(entry.Name(), tableName) {
			_ = os.Remove(filepath.Join(dir, entry.Name()))
		}
	}
}

// writeValues persists the provided metadata values crash-atomically via a
// temporary file, fsync (when sync is true), atomic rename over <tableName>.meta,
// handle re-open, and parent-directory fsync without mutating cached metadata
// fields before persistence succeeds.
func (m *freezerTableMeta) writeValues(tail uint64, offset int64, sync bool) (bool, error) {
	if m.readonly {
		return false, errReadOnly
	}
	if freezerMetaWriteHook != nil {
		if err := freezerMetaWriteHook(m.file, tail, offset, sync); err != nil {
			return false, err
		}
	}
	type obj struct {
		Version uint16
		Tail    uint64
		Offset  uint64
	}
	var o obj
	o.Version = freezerVersion // forcibly use the current version
	o.Tail = tail
	o.Offset = uint64(offset)

	var buf bytes.Buffer
	if err := rlp.Encode(&buf, &o); err != nil {
		return false, err
	}
	metaPath := m.file.Name()
	dir := filepath.Dir(metaPath)
	tableName := strings.TrimSuffix(filepath.Base(metaPath), ".meta")
	tmp, err := os.CreateTemp(dir, "."+tableName+freezerMetaTempInfix+"*"+freezerMetaTempSuffix)
	if err != nil {
		return false, err
	}
	tmpPath := tmp.Name()
	cleanupTmp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	payload := buf.Bytes()
	if freezerMetaFaultHook != nil {
		split := len(payload) / 2
		if split == 0 && len(payload) > 0 {
			split = 1
		}
		if split > 0 {
			if _, err := tmp.Write(payload[:split]); err != nil {
				cleanupTmp()
				return false, err
			}
			if err := freezerMetaFaultHook("after_partial_write", metaPath, tmpPath, tmp); err != nil {
				cleanupTmp()
				return false, err
			}
		}
		if _, err := tmp.Write(payload[split:]); err != nil {
			cleanupTmp()
			return false, err
		}
	} else {
		if _, err := tmp.Write(payload); err != nil {
			cleanupTmp()
			return false, err
		}
	}
	if sync {
		if err := freezerMetaSyncTmp(tmp); err != nil {
			cleanupTmp()
			return false, err
		}
	}
	if freezerMetaFaultHook != nil {
		if err := freezerMetaFaultHook("after_tmp_sync", metaPath, tmpPath, tmp); err != nil {
			cleanupTmp()
			return false, err
		}
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return false, err
	}
	if err := os.Rename(tmpPath, metaPath); err != nil {
		_ = os.Remove(tmpPath)
		return false, err
	}
	if freezerMetaFaultHook != nil {
		if err := freezerMetaFaultHook("before_reopen", metaPath, tmpPath, nil); err != nil {
			return true, err
		}
	}
	newFile, err := os.OpenFile(metaPath, os.O_RDWR, 0644)
	if err != nil {
		return true, err
	}
	oldFile := m.file
	m.file = newFile
	_ = oldFile.Close()
	if !sync {
		return true, nil
	}
	if freezerMetaFaultHook != nil {
		if err := freezerMetaFaultHook("before_dir_sync", metaPath, tmpPath, newFile); err != nil {
			return true, err
		}
	}
	if freezerMetaSyncHook != nil {
		if err := freezerMetaSyncHook(m.file); err != nil {
			return true, err
		}
	}
	return true, freezerMetaSyncDir(dir)
}
