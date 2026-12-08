package dbcompare

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/ethereum/go-ethereum/ethdb"
)

const (
	levelDBJournalBlockSize  = 32768
	levelDBJournalHeaderSize = 7
)

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
	errWALNotFound  = errors.New("leveldb: not found")
	errWALReadOnly  = errors.New("java wal overlay: store is read-only")
)

type levelDBManifestMeta struct {
	logNum     uint64
	prevLogNum uint64
	lastSeq    uint64
}

type walOverlayItem struct {
	seq     uint64
	deleted bool
	value   []byte
}

// walOverlayStore wraps a read-only syndtr/goleveldb store with an in-memory
// overlay replayed from active C++ LevelDB *.log journals.
//
// Background: C++ LevelDB (used by java-tron via leveldbjni) persists
// versions_->LastSequence() into MANIFEST during compactions even while the
// active memtable WAL still holds unflushed writes with sequence numbers lower
// than MANIFEST.last_sequence. C++ LevelDB's DBImpl::RecoverLogFile replays
// the full WAL regardless, whereas syndtr/goleveldb's decodeBatchToMem rejects
// any batch with seq < db.seq as corrupted and silently drops those writes in
// read-only mode.
type walOverlayStore struct {
	base    ethdb.KeyValueStore
	entries map[string]walOverlayItem
	keys    []string // sorted ascending for O(log N) prefix/start seek in NewIterator
}

var _ ethdb.KeyValueStore = (*walOverlayStore)(nil)

func wrapJavaLevelDBWithWALRecovery(dir string, base ethdb.KeyValueStore) (ethdb.KeyValueStore, int, error) {
	meta, ok, err := readLevelDBManifestMeta(dir)
	if err != nil || !ok {
		return base, 0, err
	}
	logFiles, err := listActiveLevelDBLogs(dir, meta.logNum, meta.prevLogNum)
	if err != nil || len(logFiles) == 0 {
		return base, 0, err
	}
	entries := make(map[string]walOverlayItem)
	hasDroppedSeq := false
	for _, lf := range logFiles {
		dropped, err := replayLevelDBWALFile(lf, meta.lastSeq, entries)
		if err != nil {
			return base, 0, fmt.Errorf("replay leveldb wal %s: %w", lf, err)
		}
		if dropped {
			hasDroppedSeq = true
		}
	}
	if !hasDroppedSeq || len(entries) == 0 {
		// syndtr/goleveldb already recovered every active journal record cleanly.
		return base, 0, nil
	}
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return &walOverlayStore{base: base, entries: entries, keys: keys}, len(entries), nil
}

func readLevelDBManifestMeta(dir string) (levelDBManifestMeta, bool, error) {
	curRaw, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
	if err != nil {
		if os.IsNotExist(err) {
			return levelDBManifestMeta{}, false, nil
		}
		return levelDBManifestMeta{}, false, err
	}
	manifestName := strings.TrimSpace(string(curRaw))
	if manifestName == "" {
		return levelDBManifestMeta{}, false, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		return levelDBManifestMeta{}, false, err
	}
	var meta levelDBManifestMeta
	err = forEachLevelDBJournalRecord(raw, func(rec []byte) error {
		i := 0
		for i < len(rec) {
			tag, n := binary.Uvarint(rec[i:])
			if n <= 0 {
				break
			}
			i += n
			switch tag {
			case 1: // kComparator
				l, n := binary.Uvarint(rec[i:])
				if n <= 0 || i+n+int(l) > len(rec) {
					return nil
				}
				i += n + int(l)
			case 2: // kLogNumber
				v, n := binary.Uvarint(rec[i:])
				if n <= 0 {
					return nil
				}
				i += n
				meta.logNum = v
			case 3: // kNextFileNumber
				_, n := binary.Uvarint(rec[i:])
				if n <= 0 {
					return nil
				}
				i += n
			case 4: // kLastSequence
				v, n := binary.Uvarint(rec[i:])
				if n <= 0 {
					return nil
				}
				i += n
				meta.lastSeq = v
			case 5: // kCompactPointer: level + internal key slice
				_, n := binary.Uvarint(rec[i:])
				if n <= 0 {
					return nil
				}
				i += n
				l, n := binary.Uvarint(rec[i:])
				if n <= 0 || i+n+int(l) > len(rec) {
					return nil
				}
				i += n + int(l)
			case 6: // kDeletedFile: level + fileNum
				_, n := binary.Uvarint(rec[i:])
				if n <= 0 {
					return nil
				}
				i += n
				_, n = binary.Uvarint(rec[i:])
				if n <= 0 {
					return nil
				}
				i += n
			case 7: // kNewFile: level + fileNum + fileSize + smallest + largest
				for range 3 {
					_, n := binary.Uvarint(rec[i:])
					if n <= 0 {
						return nil
					}
					i += n
				}
				for range 2 {
					l, n := binary.Uvarint(rec[i:])
					if n <= 0 || i+n+int(l) > len(rec) {
						return nil
					}
					i += n + int(l)
				}
			case 9: // kPrevLogNumber
				v, n := binary.Uvarint(rec[i:])
				if n <= 0 {
					return nil
				}
				i += n
				meta.prevLogNum = v
			default:
				return nil
			}
		}
		return nil
	})
	return meta, true, err
}

type activeLogFile struct {
	num  uint64
	path string
}

func listActiveLevelDBLogs(dir string, logNum, prevLogNum uint64) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var active []activeLogFile
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		stem := strings.TrimSuffix(e.Name(), ".log")
		num, err := strconv.ParseUint(stem, 10, 64)
		if err != nil {
			continue
		}
		if num >= logNum || (prevLogNum != 0 && num == prevLogNum) {
			info, err := e.Info()
			if err != nil || info.Size() == 0 {
				continue
			}
			active = append(active, activeLogFile{num: num, path: filepath.Join(dir, e.Name())})
		}
	}
	sort.Slice(active, func(i, j int) bool { return active[i].num < active[j].num })
	out := make([]string, len(active))
	for i, a := range active {
		out[i] = a.path
	}
	return out, nil
}

func unmaskLevelDBCRC(masked uint32) uint32 {
	rot := masked - 0xa282ead8
	return (rot >> 17) | (rot << 15)
}

func levelDBChunkCRCValid(maskedCRC uint32, typ byte, payload []byte) bool {
	c := crc32.Update(0, castagnoliTable, []byte{typ})
	c = crc32.Update(c, castagnoliTable, payload)
	return c == unmaskLevelDBCRC(maskedCRC)
}

func forEachLevelDBJournalRecord(raw []byte, fn func(rec []byte) error) error {
	pos := 0
	var buf []byte
	inFrag := false
	for pos+levelDBJournalHeaderSize <= len(raw) {
		rem := levelDBJournalBlockSize - (pos % levelDBJournalBlockSize)
		if rem < levelDBJournalHeaderSize {
			pos += rem
			continue
		}
		maskedCRC := binary.LittleEndian.Uint32(raw[pos : pos+4])
		length := int(binary.LittleEndian.Uint16(raw[pos+4 : pos+6]))
		typ := raw[pos+6]
		pos += levelDBJournalHeaderSize
		if typ == 0 {
			pos += rem - levelDBJournalHeaderSize
			continue
		}
		if pos+length > len(raw) || length > rem-levelDBJournalHeaderSize {
			// Truncated tail chunk; stop cleanly (matches non-strict recovery).
			break
		}
		chunk := raw[pos : pos+length]
		pos += length
		if !levelDBChunkCRCValid(maskedCRC, typ, chunk) {
			inFrag = false
			buf = buf[:0]
			continue
		}
		switch typ {
		case 1: // Full
			inFrag = false
			if err := fn(chunk); err != nil {
				return err
			}
		case 2: // First
			buf = append(buf[:0], chunk...)
			inFrag = true
		case 3: // Middle
			if inFrag {
				buf = append(buf, chunk...)
			}
		case 4: // Last
			if inFrag {
				buf = append(buf, chunk...)
				inFrag = false
				if err := fn(buf); err != nil {
					return err
				}
			}
		default:
			inFrag = false
			buf = buf[:0]
		}
	}
	return nil
}

func replayLevelDBWALFile(path string, manifestLastSeq uint64, entries map[string]walOverlayItem) (bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	hasDroppedSeq := false
	err = forEachLevelDBJournalRecord(raw, func(rec []byte) error {
		if len(rec) < 12 {
			return nil
		}
		seq := binary.LittleEndian.Uint64(rec[0:8])
		count := int(binary.LittleEndian.Uint32(rec[8:12]))
		if count == 0 {
			return nil
		}
		if seq < manifestLastSeq {
			hasDroppedSeq = true
		}
		i := 12
		for idx := 0; idx < count && i < len(rec); idx++ {
			op := rec[i]
			i++
			klen, n := binary.Uvarint(rec[i:])
			if n <= 0 || i+n+int(klen) > len(rec) {
				break
			}
			i += n
			key := rec[i : i+int(klen)]
			i += int(klen)
			itemSeq := seq + uint64(idx)
			switch op {
			case 1: // kTypeValue
				vlen, n := binary.Uvarint(rec[i:])
				if n <= 0 || i+n+int(vlen) > len(rec) {
					return nil
				}
				i += n
				val := rec[i : i+int(vlen)]
				i += int(vlen)
				kStr := string(key)
				if prev, exists := entries[kStr]; !exists || itemSeq >= prev.seq {
					entries[kStr] = walOverlayItem{seq: itemSeq, deleted: false, value: append([]byte(nil), val...)}
				}
			case 0: // kTypeDeletion
				kStr := string(key)
				if prev, exists := entries[kStr]; !exists || itemSeq >= prev.seq {
					entries[kStr] = walOverlayItem{seq: itemSeq, deleted: true}
				}
			default:
				return nil
			}
		}
		return nil
	})
	return hasDroppedSeq, err
}

func (w *walOverlayStore) Get(key []byte) ([]byte, error) {
	if item, ok := w.entries[string(key)]; ok {
		if item.deleted {
			return nil, errWALNotFound
		}
		return append([]byte(nil), item.value...), nil
	}
	return w.base.Get(key)
}

func (w *walOverlayStore) Has(key []byte) (bool, error) {
	if item, ok := w.entries[string(key)]; ok {
		return !item.deleted, nil
	}
	return w.base.Has(key)
}

func (w *walOverlayStore) Put([]byte, []byte) error         { return errWALReadOnly }
func (w *walOverlayStore) Delete([]byte) error              { return errWALReadOnly }
func (w *walOverlayStore) DeleteRange([]byte, []byte) error { return errWALReadOnly }
func (w *walOverlayStore) NewBatch() ethdb.Batch            { panic(errWALReadOnly) }
func (w *walOverlayStore) NewBatchWithSize(int) ethdb.Batch { panic(errWALReadOnly) }
func (w *walOverlayStore) Compact([]byte, []byte) error     { return nil }
func (w *walOverlayStore) SyncKeyValue() error              { return nil }
func (w *walOverlayStore) Stat() (string, error)            { return w.base.Stat() }
func (w *walOverlayStore) Close() error                     { return w.base.Close() }

func (w *walOverlayStore) NewIterator(prefix, start []byte) ethdb.Iterator {
	seekKey := make([]byte, 0, len(prefix)+len(start))
	seekKey = append(seekKey, prefix...)
	seekKey = append(seekKey, start...)
	seekStr := string(seekKey)
	idx := sort.SearchStrings(w.keys, seekStr)
	return &walOverlayIterator{
		store:  w,
		prefix: string(prefix),
		ovIdx:  idx,
		baseIt: w.base.NewIterator(prefix, start),
	}
}

type walOverlayIterator struct {
	store  *walOverlayStore
	prefix string
	ovIdx  int
	ovOK   bool
	baseIt ethdb.Iterator
	baseOK bool
	inited bool
	key    []byte
	val    []byte
}

func (it *walOverlayIterator) advanceOverlay() {
	if it.ovIdx < len(it.store.keys) && strings.HasPrefix(it.store.keys[it.ovIdx], it.prefix) {
		it.ovOK = true
	} else {
		it.ovOK = false
	}
}

func (it *walOverlayIterator) Next() bool {
	if !it.inited {
		it.inited = true
		it.advanceOverlay()
		it.baseOK = it.baseIt.Next()
	}
	for it.ovOK || it.baseOK {
		var cmp int
		switch {
		case it.ovOK && it.baseOK:
			cmp = strings.Compare(it.store.keys[it.ovIdx], string(it.baseIt.Key()))
		case it.ovOK:
			cmp = -1
		default:
			cmp = 1
		}
		if cmp <= 0 {
			kStr := it.store.keys[it.ovIdx]
			item := it.store.entries[kStr]
			it.ovIdx++
			it.advanceOverlay()
			if cmp == 0 {
				it.baseOK = it.baseIt.Next()
			}
			if item.deleted {
				continue
			}
			it.key = append(it.key[:0], kStr...)
			it.val = append(it.val[:0], item.value...)
			return true
		}
		// Copy baseIt's borrowed slices before advancing baseIt.
		it.key = append(it.key[:0], it.baseIt.Key()...)
		it.val = append(it.val[:0], it.baseIt.Value()...)
		it.baseOK = it.baseIt.Next()
		return true
	}
	it.key = nil
	it.val = nil
	return false
}

func (it *walOverlayIterator) Error() error  { return it.baseIt.Error() }
func (it *walOverlayIterator) Key() []byte   { return it.key }
func (it *walOverlayIterator) Value() []byte { return it.val }
func (it *walOverlayIterator) Release()      { it.baseIt.Release() }
